package com.convpack.app_construct.news.service.dto;

import com.convpack.app_construct.news.repo.model.MyNew;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.Getter;
import lombok.Setter;

@Builder(toBuilder = true)
@Getter
@Setter(AccessLevel.PACKAGE)
public class UpdatedMyNew
{
    private MyNew myNew;

}
